/* =====================================================================
   WH_CONTROL: daily status email that also shows missed runs
   Replaces log.usp_get_daily_status from script 01. Same parameter and same
   output columns (subject, html_body).

   Run in: the WH_CONTROL warehouse, after script 01. Safe to re-run.

   What is new
   - A source that is active in config.tbl_bronze but logged nothing that
     day shows as DID NOT RUN, in red. Before, it was simply not listed, so
     the email could say "all succeeded" when a master never started.
   - The row for the whole run says "Full ETL" instead of "(not set)". It is
     the last row of its source, in bold, like in the run summary email.
   - The subject counts sources. Before, one Silver failure counted twice:
     once for Silver and once for the whole ETL.
   ===================================================================== */


/* ---------- 1. Procedure: email subject and body ----------
   Called by "Lookup daily status" in PL_DAILY_STATUS, with "First row only"
   TICKED.

   One line per source and layer. The FINAL status is the latest event of
   the day, so a failure followed by a good re-run shows SUCCEEDED.

   @report_date: the UTC day to report on. NULL means today.
   Don't pass '' : SQL turns it into 1900-01-01.

   Limits
   - Events are grouped by the day they happened. A run that crosses
     midnight UTC is split over two reports.
   - The list of sources is today's config, also in a report for an old day.
     A source added later shows DID NOT RUN for the days before it existed. */
CREATE OR ALTER PROCEDURE log.usp_get_daily_status
    @report_date date = NULL
AS
BEGIN
    SET NOCOUNT ON;

    SET @report_date = ISNULL(@report_date, CAST(SYSUTCDATETIME() AS date));

    DECLARE @style varchar(1000) =
        '<style>table{border-collapse:collapse;font-family:Segoe UI,Arial;font-size:13px}'
      + 'th,td{border:1px solid #ccc;padding:4px 8px;text-align:left}th{background:#f2f2f2}'
      + '.ok{color:#107c10;font-weight:bold}.bad{color:#d13438;font-weight:bold}'
      + '.total td{font-weight:bold;background:#fafafa}</style>';

    DECLARE @rows varchar(max), @source_count int, @bad_source_count int;

    -- Pipeline events of the day, numbered from the newest per source and layer
    WITH day_events AS (
        SELECT
            ISNULL(source_system, '(not set)') AS source_system,
            ISNULL(layer, 'Full ETL')          AS layer,
            status, event_time, error_message,
            ROW_NUMBER() OVER (PARTITION BY ISNULL(source_system, '(not set)'), ISNULL(layer, 'Full ETL')
                               ORDER BY event_time DESC) AS newest_first
        FROM log.tbl_pipeline_run
        WHERE target_table IS NULL
          AND CAST(event_time AS date) = @report_date
    ),
    -- One row per source and layer that ran, plus one row per source that didn't
    report_lines AS (
        SELECT
            source_system,
            layer,
            MAX(CASE WHEN newest_first = 1 THEN
                     CASE WHEN status = 'STARTED' THEN 'RUNNING OR STOPPED' ELSE status END END) AS final_status,
            SUM(CASE WHEN status = 'STARTED' THEN 1 ELSE 0 END)    AS runs,
            SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)     AS failures,
            MAX(CASE WHEN newest_first = 1 THEN event_time END)    AS last_update,
            MAX(CASE WHEN newest_first = 1 AND status = 'FAILED' THEN error_message END) AS last_error
        FROM day_events
        GROUP BY source_system, layer

        UNION ALL

        SELECT DISTINCT
            b.source_system,
            'Full ETL',
            'DID NOT RUN',
            0,
            0,
            CAST(NULL AS datetime2(6)),
            CAST(NULL AS varchar(4000))
        FROM config.tbl_bronze AS b
        WHERE b.is_active = 1
          AND NOT EXISTS (SELECT 1 FROM day_events AS e
                          WHERE e.source_system = b.source_system)
    ),
    -- layer_order: the order in the email
    -- worst_first: row 1 of each source is a bad one, if the source has any
    numbered_lines AS (
        SELECT
            source_system, layer, final_status, runs, failures, last_update, last_error,
            CASE layer WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 WHEN 'gold' THEN 3
                       WHEN 'Full ETL' THEN 5 ELSE 4 END AS layer_order,
            ROW_NUMBER() OVER (PARTITION BY source_system
                               ORDER BY CASE WHEN final_status = 'SUCCEEDED' THEN 1 ELSE 0 END) AS worst_first
        FROM report_lines
    )
    -- ISNULL on every value that can be empty: one NULL would drop the whole line
    SELECT
        @source_count     = SUM(CASE WHEN worst_first = 1 THEN 1 ELSE 0 END),
        @bad_source_count = SUM(CASE WHEN worst_first = 1 AND final_status <> 'SUCCEEDED' THEN 1 ELSE 0 END),
        @rows = STRING_AGG(CAST(
                 CASE WHEN layer = 'Full ETL' THEN '<tr class="total"><td>' ELSE '<tr><td>' END
               + source_system + '</td><td>' + layer + '</td><td class="'
               + CASE WHEN final_status = 'SUCCEEDED' THEN 'ok' ELSE 'bad' END + '">' + final_status
               + '</td><td>' + CAST(runs AS varchar(10)) + '</td><td>' + CAST(failures AS varchar(10))
               + CASE WHEN failures > 0 AND final_status = 'SUCCEEDED' THEN ' (recovered)' ELSE '' END
               + '</td><td>' + ISNULL(CONVERT(varchar(16), last_update, 120), '-')
               + '</td><td>' + ISNULL(REPLACE(REPLACE(REPLACE(LEFT(last_error, 500),
                                   '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '')
               + '</td></tr>' AS varchar(max)), '') WITHIN GROUP (ORDER BY source_system, layer_order, layer)
    FROM numbered_lines;

    SELECT
        'ETL daily status ' + CONVERT(varchar(10), @report_date, 120) + ': '
      + CASE WHEN @rows IS NULL THEN 'no active sources and no runs'
             WHEN @bad_source_count = 0 THEN 'all succeeded'
             ELSE CAST(@bad_source_count AS varchar(10)) + ' of ' + CAST(@source_count AS varchar(10))
                + ' sources not succeeded' END AS subject,
        @style
      + '<p>Status of each source and layer on ' + CONVERT(varchar(10), @report_date, 120) + ' (UTC). '
      + 'The final status is the latest run of the day, so a failure fixed by a re-run shows as SUCCEEDED. '
      + 'DID NOT RUN means the source is active but its master pipeline logged nothing that day.</p>'
      + '<table><tr><th>Source</th><th>Layer</th><th>Final status</th><th>Runs</th><th>Failures</th><th>Last update (UTC)</th><th>Last error</th></tr>'
      + ISNULL(@rows, '<tr><td colspan="7">No active sources in config.tbl_bronze and no pipeline runs on this day</td></tr>') + '</table>'
        AS html_body;
END;
GO


/* ---------- 2. Checks (copy to a new query, run one at a time) ----------

-- A day with real runs: both sources listed with their layers
EXEC log.usp_get_daily_status @report_date = '2026-12-18';

-- A day before the project: every active source DID NOT RUN,
-- subject "2 of 2 sources not succeeded"
EXEC log.usp_get_daily_status @report_date = '2020-01-01';

-- Today
EXEC log.usp_get_daily_status;
*/
