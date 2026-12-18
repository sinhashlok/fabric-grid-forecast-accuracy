/* ---------- 4. View: one row per pipeline run ----------
   Pipeline events only. 'RUNNING OR STOPPED' = a start but no end:
   still running, or cancelled.                                             */
CREATE   VIEW log.vw_pipeline_run AS
SELECT
    master_run_id,
    source_system,
    pipeline_name,
    layer,
    MIN(CASE WHEN status = 'STARTED' THEN event_time END)   AS start_time,
    MAX(CASE WHEN status <> 'STARTED' THEN event_time END)  AS end_time,
    DATEDIFF(SECOND,
             MIN(CASE WHEN status = 'STARTED' THEN event_time END),
             MAX(CASE WHEN status <> 'STARTED' THEN event_time END)) AS duration_seconds,
    COALESCE(MAX(CASE WHEN status <> 'STARTED' THEN status END), 'RUNNING OR STOPPED') AS status,
    MAX(trigger_type)   AS trigger_type,
    MAX(error_message)  AS error_message
FROM log.tbl_pipeline_run
WHERE target_table IS NULL
GROUP BY master_run_id, source_system, pipeline_name, layer;

GO