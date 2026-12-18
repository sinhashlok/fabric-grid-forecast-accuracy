/* ---------- 9. Procedure: email body for the daily status ----------
   Called by a Lookup in pl_daily_status ("First row only" ticked).
   One line per source and layer. The FINAL status is the latest event of
   the day, so a failure followed by a successful re-run shows SUCCEEDED.

   @report_date: the UTC day to report on. Empty means today.               */
CREATE   PROCEDURE log.usp_get_daily_status
    @report_date date = NULL
AS
BEGIN
    SET NOCOUNT ON;

    SET @report_date = ISNULL(@report_date, CAST(SYSUTCDATETIME() AS date));

    DECLARE @style varchar(500) =
        '<style>table{border-collapse:collapse;font-family:Segoe UI,Arial;font-size:13px}'
      + 'th,td{border:1px solid #ccc;padding:4px 8px;text-align:left}th{background:#f2f2f2}'
      + '.ok{color:#107c10;font-weight:bold}.bad{color:#d13438;font-weight:bold}</style>';

    DECLARE @rows varchar(max), @failed_count int;

    WITH day_events AS (
        SELECT
            ISNULL(source_system, '(not set)') AS source_system,
            ISNULL(layer, '(not set)')         AS layer,
            status, event_time, error_message,
            ROW_NUMBER() OVER (PARTITION BY ISNULL(source_system, '(not set)'), ISNULL(layer, '(not set)')
                               ORDER BY event_time DESC) AS newest_first
        FROM log.tbl_pipeline_run
        WHERE target_table IS NULL
          AND CAST(event_time AS date) = @report_date
    ),
    per_layer AS (
        SELECT
            source_system,
            layer,
            MAX(CASE WHEN newest_first = 1 THEN
                     CASE WHEN status = 'STARTED' THEN 'RUNNING OR STOPPED' ELSE status END END) AS final_status,
            MAX(CASE WHEN newest_first = 1 THEN event_time END)    AS last_update,
            SUM(CASE WHEN status = 'STARTED' THEN 1 ELSE 0 END)    AS runs,
            SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)     AS failures,
            MAX(CASE WHEN newest_first = 1 AND status = 'FAILED' THEN error_message END) AS last_error
        FROM day_events
        GROUP BY source_system, layer
    )
    SELECT
        @failed_count = SUM(CASE WHEN final_status <> 'SUCCEEDED' THEN 1 ELSE 0 END),
        @rows = STRING_AGG(CAST(
                 '<tr><td>' + source_system + '</td><td>' + layer + '</td><td class="'
               + CASE WHEN final_status = 'SUCCEEDED' THEN 'ok' ELSE 'bad' END + '">' + final_status
               + '</td><td>' + CAST(runs AS varchar(10)) + '</td><td>' + CAST(failures AS varchar(10))
               + CASE WHEN failures > 0 AND final_status = 'SUCCEEDED' THEN ' (recovered)' ELSE '' END
               + '</td><td>' + CONVERT(varchar(16), last_update, 120)
               + '</td><td>' + ISNULL(REPLACE(REPLACE(REPLACE(LEFT(last_error, 500),
                                   '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '')
               + '</td></tr>' AS varchar(max)), '') WITHIN GROUP (ORDER BY source_system, layer)
    FROM per_layer;

    SELECT
        'ETL daily status ' + CONVERT(varchar(10), @report_date, 120) + ': '
      + CASE WHEN @rows IS NULL THEN 'no runs'
             WHEN @failed_count = 0 THEN 'all succeeded'
             ELSE CAST(@failed_count AS varchar(10)) + ' not succeeded' END AS subject,
        @style
      + '<p>Status of each source and layer on ' + CONVERT(varchar(10), @report_date, 120) + ' (UTC). '
      + 'The final status is the latest run of the day, so a failure fixed by a re-run shows as SUCCEEDED.</p>'
      + '<table><tr><th>Source</th><th>Layer</th><th>Final status</th><th>Runs</th><th>Failures</th><th>Last update (UTC)</th><th>Last error</th></tr>'
      + ISNULL(@rows, '<tr><td colspan="7">No pipeline runs logged on this day</td></tr>') + '</table>'
        AS html_body;
END;

GO