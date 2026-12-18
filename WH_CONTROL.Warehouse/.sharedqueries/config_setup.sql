/* =====================================================================
   wh_config: setup
   Creates the schemas, tables, view and stored procedures used by the
   pipelines. Safe to re-run: nothing that already exists is dropped.

   Run in: the wh_config warehouse, as one script.
   ===================================================================== */


/* ---------- 1. Schemas ---------- */
IF SCHEMA_ID('config') IS NULL EXEC('CREATE SCHEMA config');
IF SCHEMA_ID('log') IS NULL EXEC('CREATE SCHEMA log');
GO


/* ---------- 2. Config table: one row per source loaded into Bronze ----------
   cutoff_from   : loaded up to here. Set by hand only when a source is added;
                   after that, config.usp_update_cutoff moves it every day.
   buffer_hours  : incremental loads start this many hours before cutoff_from,
                   to pick up corrections at the source.                       */
IF OBJECT_ID('config.tbl_bronze', 'U') IS NULL
CREATE TABLE config.tbl_bronze (
    config_id            int            NOT NULL,
    source_system        varchar(50)    NOT NULL,
    source_api           varchar(200)   NOT NULL,
    source_columns       varchar(4000)  NULL,
    primary_key_columns  varchar(500)   NOT NULL,
    target_lakehouse     varchar(100)   NOT NULL,
    target_schema        varchar(100)   NOT NULL,
    target_table         varchar(100)   NOT NULL,
    load_type            varchar(20)    NOT NULL,   -- 'incremental' or 'full'
    cutoff_from          datetime2(6)   NOT NULL,   -- UTC
    buffer_hours         int            NOT NULL,
    is_active            bit            NOT NULL
);
GO


/* ---------- 3. Pipeline run log: one row per event ----------
   Rows are only ever INSERTed, never updated. Parallel pipelines can insert
   at the same time; parallel UPDATEs on one table fail with error 24556.   */
IF OBJECT_ID('log.tbl_pipeline_run', 'U') IS NULL
CREATE TABLE log.tbl_pipeline_run (
    event_id        varchar(36)    NOT NULL,   -- unique ID of this row
    master_run_id   varchar(100)   NOT NULL,   -- @pipeline().RunId of the master pipeline
    pipeline_name   varchar(200)   NOT NULL,   -- for example 'pl_source_to_bronze'
    layer           varchar(50)    NULL,       -- 'bronze', 'silver', 'gold' or 'orchestration'
    status          varchar(20)    NOT NULL,   -- 'STARTED', 'SUCCEEDED' or 'FAILED'
    event_time      datetime2(6)   NOT NULL,   -- UTC
    trigger_type    varchar(100)   NULL,       -- for example 'Manual' or 'ScheduleTrigger'
    error_message   varchar(4000)  NULL,       -- only for FAILED
    details         varchar(4000)  NULL        -- optional JSON, for anything source-specific
);
GO


/* ---------- 4. View: one row per pipeline run ----------
   'RUNNING OR STOPPED' = a start but no end: still running, or cancelled.  */
CREATE OR ALTER VIEW log.vw_pipeline_run AS
SELECT
    master_run_id,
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
GROUP BY master_run_id, pipeline_name, layer;
GO


/* ---------- 5. Procedure: add one event to the run log ----------
   Called by the master pipeline (Stored procedure activity) before and
   after each child pipeline. Empty strings from the pipeline become NULL.  */
CREATE OR ALTER PROCEDURE log.usp_log_pipeline_event
    @master_run_id  varchar(100),
    @pipeline_name  varchar(200),
    @layer          varchar(50)    = NULL,
    @status         varchar(20),
    @trigger_type   varchar(100)   = NULL,
    @error_message  varchar(4000)  = NULL,
    @details        varchar(4000)  = NULL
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
        (event_id, master_run_id, pipeline_name, layer, status,
         event_time, trigger_type, error_message, details)
    VALUES
        (CAST(NEWID() AS varchar(36)), @master_run_id, @pipeline_name, NULLIF(@layer, ''), @status,
         CAST(SYSUTCDATETIME() AS datetime2(6)), NULLIF(@trigger_type, ''),
         NULLIF(@error_message, ''), NULLIF(@details, ''));
END;
GO


/* ---------- 6. Procedure: get the Bronze sources to load ----------
   Called by the Lookup activity in pl_source_to_bronze.
   Returns active sources only.

   @source_system : required, for example 'eia'
   @target_table  : one table, or NULL / empty for every table of the source

   cutoff_from is returned as text ('2026-12-18T00:00:00') so the pipeline
   can pass it straight to the notebook.                                    */
CREATE OR ALTER PROCEDURE config.usp_get_bronze_config
    @source_system varchar(50),
    @target_table  varchar(100) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    SET @target_table = NULLIF(LTRIM(RTRIM(@target_table)), '');

    IF NULLIF(LTRIM(RTRIM(@source_system)), '') IS NULL
        THROW 50201, 'source_system is required.', 1;

    IF NOT EXISTS (
        SELECT 1 FROM config.tbl_bronze
        WHERE is_active = 1
          AND source_system = @source_system
          AND (@target_table IS NULL OR target_table = @target_table)
    )
        THROW 50202, 'No active source found for this source_system and target_table. Check config.tbl_bronze.', 1;

    SELECT
        config_id,
        source_system,
        source_api,
        source_columns,
        primary_key_columns,
        target_lakehouse,
        target_schema,
        target_table,
        load_type,
        CONVERT(varchar(19), cutoff_from, 126) AS cutoff_from,
        buffer_hours
    FROM config.tbl_bronze
    WHERE is_active = 1
      AND source_system = @source_system
      AND (@target_table IS NULL OR target_table = @target_table)
    ORDER BY config_id;
END;
GO


/* ---------- 7. Procedure: move cutoff_from forward ----------
   Called once by pl_source_to_bronze, ONLY after every source loaded
   successfully.

   @source_system : required, for example 'eia'
   @target_table  : one table, or NULL / empty for every table of the source
   @cutoff_from   : new value from the pipeline, for example
                    '2026-12-18T00:00:00.0000000Z'. Must match the end date
                    the load notebook used.

   Rules
   - Only active, incremental sources move. 'full' sources never move.
   - cutoff_from never moves backwards.
   - If another pipeline updates config.tbl_bronze at the same moment, the
     warehouse rejects one of them (error 24556 or 24706). This procedure
     then waits and tries again, up to 3 times.                             */
CREATE OR ALTER PROCEDURE config.usp_update_bronze_cutoff
    @source_system varchar(50),
    @target_table  varchar(100) = NULL,
    @cutoff_from   varchar(50)
AS
BEGIN
    SET NOCOUNT ON;

    SET @target_table = NULLIF(LTRIM(RTRIM(@target_table)), '');

    IF NULLIF(LTRIM(RTRIM(@source_system)), '') IS NULL
        THROW 50301, 'source_system is required.', 1;

    IF NULLIF(LTRIM(RTRIM(@cutoff_from)), '') IS NULL
        THROW 50302, 'cutoff_from is required.', 1;

    -- LEFT(..., 19) drops fractions of a second and the 'Z'
    DECLARE @new_cutoff datetime2(6) = TRY_CAST(LEFT(LTRIM(@cutoff_from), 19) AS datetime2(6));

    IF @new_cutoff IS NULL
        THROW 50303, 'cutoff_from is not a valid date. Expected a value like 2026-12-18T00:00:00.', 1;

    IF NOT EXISTS (
        SELECT 1 FROM config.tbl_bronze
        WHERE is_active = 1
          AND source_system = @source_system
          AND (@target_table IS NULL OR target_table = @target_table)
    )
        THROW 50304, 'No active source found for this source_system and target_table. Check config.tbl_bronze.', 1;

    DECLARE @attempt int = 1;

    WHILE @attempt <= 3
    BEGIN
        BEGIN TRY
            UPDATE config.tbl_bronze
            SET cutoff_from = @new_cutoff
            WHERE is_active = 1
              AND load_type = 'incremental'
              AND source_system = @source_system
              AND (@target_table IS NULL OR target_table = @target_table)
              AND cutoff_from < @new_cutoff;

            RETURN;  -- done
        END TRY
        BEGIN CATCH
            IF ERROR_NUMBER() NOT IN (24556, 24706) OR @attempt = 3
                THROW;  -- not a clash with another pipeline, or out of attempts

            WAITFOR DELAY '00:00:10';
            SET @attempt = @attempt + 1;
        END CATCH;
    END;
END;
GO


/* ---------- 8. Remove the earlier version of the cutoff procedure ---------- */
DROP PROCEDURE IF EXISTS config.usp_update_cutoff;
GO