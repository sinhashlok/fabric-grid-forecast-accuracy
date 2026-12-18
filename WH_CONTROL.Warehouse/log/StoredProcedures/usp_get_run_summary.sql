/* =====================================================================
   WH_CONTROL: clearer run summary email
   Replaces log.usp_get_run_summary from script 01. Same parameter and same
   output columns (subject, html_body), so no pipeline change is needed.

   Run in: the WH_CONTROL warehouse. Safe to re-run.

   Pipelines table
   - The row for the whole run says "Full ETL" (its layer is blank in the
     log) and comes last, in bold, like a total.
   - Pipeline name moved to the top, because it was the same on every row.
   - Finished time added. Duration shows minutes and seconds.
   - Status is green or red.
   Tables loaded
   - "New" and "Updated" columns (Silver only; Bronze always appends).
   ===================================================================== */
CREATE   PROCEDURE log.usp_get_run_summary
    @master_run_id varchar(100)
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @style varchar(1000) =
        '<style>table{border-collapse:collapse;font-family:Segoe UI,Arial;font-size:13px}'
      + 'th,td{border:1px solid #ccc;padding:4px 8px;text-align:left}th{background:#f2f2f2}'
      + '.num{text-align:right}.ok{color:#107c10;font-weight:bold}.bad{color:#d13438;font-weight:bold}'
      + '.total td{font-weight:bold;background:#fafafa}</style>';

    -- Values for the subject and the top line
    DECLARE @source varchar(50), @pipeline varchar(200), @not_succeeded int;

    SELECT @source        = MAX(source_system),
           @pipeline      = MAX(pipeline_name),
           @not_succeeded = SUM(CASE WHEN status = 'SUCCEEDED' THEN 0 ELSE 1 END)
    FROM log.vw_pipeline_run
    WHERE master_run_id = @master_run_id;

    -- One line per layer, then the whole ETL (blank layer) as the last line
    DECLARE @pipeline_rows varchar(max) = (
        SELECT STRING_AGG(CAST(
                 CASE WHEN layer IS NULL THEN '<tr class="total"><td>Full ETL' ELSE '<tr><td>' + layer END
               + '</td><td class="' + CASE WHEN status = 'SUCCEEDED' THEN 'ok' ELSE 'bad' END + '">' + status
               + '</td><td>' + ISNULL(CONVERT(varchar(19), start_time, 120), '')
               + '</td><td>' + ISNULL(CONVERT(varchar(19), end_time, 120), '')
               + '</td><td class="num">'
               + ISNULL(CAST(duration_seconds / 60 AS varchar(10)) + 'm '
                      + CAST(duration_seconds % 60 AS varchar(10)) + 's', '')
               + '</td></tr>' AS varchar(max)), '')
               WITHIN GROUP (ORDER BY CASE WHEN layer IS NULL THEN 1 ELSE 0 END, start_time)
        FROM log.vw_pipeline_run
        WHERE master_run_id = @master_run_id
    );

    -- One line per table loaded
    DECLARE @table_rows varchar(max) = (
        SELECT STRING_AGG(CAST(
                 '<tr><td>' + ISNULL(layer, '') + '</td><td>' + target_table
               + '</td><td class="num">' + ISNULL(FORMAT(row_count, 'N0'), '')
               + '</td><td class="num">' + ISNULL(FORMAT(CAST(JSON_VALUE(details, '$.rows_inserted') AS bigint), 'N0'), '-')
               + '</td><td class="num">' + ISNULL(FORMAT(CAST(JSON_VALUE(details, '$.rows_updated') AS bigint), 'N0'), '-')
               + '</td><td>' + ISNULL(JSON_VALUE(details, '$.window_start'), '') + ' to '
               + ISNULL(JSON_VALUE(details, '$.window_end'), '') + '</td></tr>' AS varchar(max)), '')
               WITHIN GROUP (ORDER BY layer, target_table)
        FROM log.tbl_pipeline_run
        WHERE master_run_id = @master_run_id
          AND target_table IS NOT NULL
          AND status = 'SUCCEEDED'
    );

    SELECT
        'ETL ' + CASE WHEN @not_succeeded = 0 THEN 'succeeded' ELSE 'NOT succeeded' END
      + ': ' + ISNULL(@source, 'unknown source') + ', ' + CONVERT(varchar(10), SYSUTCDATETIME(), 120) AS subject,
        @style
      + '<p><b>Source:</b> ' + ISNULL(@source, '') + '<br><b>Pipeline:</b> ' + ISNULL(@pipeline, '')
      + '<br><b>Run ID:</b> ' + @master_run_id + '</p>'
      + '<h3>Pipelines</h3><table><tr><th>Layer</th><th>Status</th><th>Started (UTC)</th><th>Finished (UTC)</th><th>Duration</th></tr>'
      + ISNULL(@pipeline_rows, '<tr><td colspan="5">No pipeline events logged</td></tr>') + '</table>'
      + '<h3>Tables loaded</h3><table><tr><th>Layer</th><th>Table</th><th>Rows</th><th>New</th><th>Updated</th><th>Window (UTC)</th></tr>'
      + ISNULL(@table_rows, '<tr><td colspan="6">No tables logged</td></tr>') + '</table>'
      + '<p style="font-size:12px;color:#666">Window: for bronze, the hours of data requested. For silver, when the bronze rows were loaded.</p>'
        AS html_body;
END;

GO