/* ---------- 5. Procedure: add one event to the run log ----------
   Pipeline events: leave target_table and row_count empty.
   Table events   : set target_table and row_count.
   Empty strings from the pipeline become NULL.                             */
CREATE   PROCEDURE log.usp_log_pipeline_event
    @master_run_id  varchar(100),
    @pipeline_name  varchar(200),
    @layer          varchar(50)    = NULL,
    @status         varchar(20),
    @trigger_type   varchar(100)   = NULL,
    @error_message  varchar(4000)  = NULL,
    @details        varchar(4000)  = NULL,
    @source_system  varchar(50)    = NULL,
    @target_table   varchar(200)   = NULL,
    @row_count      bigint         = NULL
AS
BEGIN
    SET NOCOUNT ON;

    SET @status = UPPER(LTRIM(RTRIM(@status)));

    IF @status NOT IN ('STARTED', 'SUCCEEDED', 'FAILED')
        THROW 50001, 'status must be STARTED, SUCCEEDED or FAILED.', 1;

    IF NULLIF(@master_run_id, '') IS NULL OR NULLIF(@pipeline_name, '') IS NULL
        THROW 50002, 'master_run_id and pipeline_name are required.', 1;

    IF NULLIF(@details, '') IS NOT NULL AND ISJSON(@details) = 0
        THROW 50003, 'details must be valid JSON.', 1;

    INSERT INTO log.tbl_pipeline_run
        (event_id, master_run_id, pipeline_name, layer, status, event_time,
         trigger_type, error_message, details, source_system, target_table, row_count)
    VALUES
        (CAST(NEWID() AS varchar(36)), @master_run_id, @pipeline_name, NULLIF(@layer, ''), @status,
         CAST(SYSUTCDATETIME() AS datetime2(6)),
         NULLIF(@trigger_type, ''), NULLIF(@error_message, ''), NULLIF(@details, ''),
         NULLIF(@source_system, ''), NULLIF(@target_table, ''), @row_count);
END;

GO