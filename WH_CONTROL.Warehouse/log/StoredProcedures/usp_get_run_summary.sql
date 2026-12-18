/* ---------- 8. Procedure: email body for one master pipeline run ----------
   Called by a Lookup at the end of pl_master ("First row only" ticked).
   Returns one row: subject and html_body.                                  */
CREATE   PROCEDURE log.usp_get_run_summary
    @master_run_id varchar(100)
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @style varchar(500) =
        '<style>table{border-collapse:collapse;font-family:Segoe UI,Arial;font-size:13px}'
      + 'th,td{border:1px solid #ccc;padding:4px 8px;text-align:left}th{background:#f2f2f2}</style>';

    -- One line per pipeline (bronze, silver, gold ...)
    DECLARE @pipeline_rows varchar(max) = (
        SELECT STRING_AGG(CAST(
                 '<tr><td>' + ISNULL(source_system, '') + '</td><td>' + ISNULL(layer, '')
               + '</td><td>' + pipeline_name + '</td><td>' + status
               + '</td><td>' + ISNULL(CONVERT(varchar(16), start_time, 120), '')
               + '</td><td>' + ISNULL(CAST(duration_seconds / 60 AS varchar(10)) + ' min', '')
               + '</td></tr>' AS varchar(max)), '') WITHIN GROUP (ORDER BY start_time)
        FROM log.vw_pipeline_run
        WHERE master_run_id = @master_run_id
    );

    -- One line per table loaded
    DECLARE @table_rows varchar(max) = (
        SELECT STRING_AGG(CAST(
                 '<tr><td>' + ISNULL(source_system, '') + '</td><td>' + ISNULL(layer, '')
               + '</td><td>' + target_table + '</td><td style="text-align:right">'
               + ISNULL(CAST(row_count AS varchar(20)), '') + '</td><td>'
               + ISNULL(JSON_VALUE(details, '$.window_start'), '') + ' to '
               + ISNULL(JSON_VALUE(details, '$.window_end'), '') + '</td></tr>' AS varchar(max)), '')
               WITHIN GROUP (ORDER BY layer, target_table)
        FROM log.tbl_pipeline_run
        WHERE master_run_id = @master_run_id
          AND target_table IS NOT NULL
          AND status = 'SUCCEEDED'
    );

    SELECT
        'ETL finished: ' + CONVERT(varchar(10), SYSUTCDATETIME(), 120) AS subject,
        @style
      + '<p>Run ID: ' + @master_run_id + '</p>'
      + '<h3>Pipelines</h3><table><tr><th>Source</th><th>Layer</th><th>Pipeline</th><th>Status</th><th>Started (UTC)</th><th>Duration</th></tr>'
      + ISNULL(@pipeline_rows, '<tr><td colspan="6">No pipeline events logged</td></tr>') + '</table>'
      + '<h3>Tables loaded</h3><table><tr><th>Source</th><th>Layer</th><th>Table</th><th>Rows</th><th>Data window (UTC)</th></tr>'
      + ISNULL(@table_rows, '<tr><td colspan="5">No tables logged</td></tr>') + '</table>'
        AS html_body;
END;

GO