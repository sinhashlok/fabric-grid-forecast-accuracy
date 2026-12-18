/* ---------- 6. Procedure: get the Bronze sources to load ----------
   Called by the Lookup activity in pl_source_to_bronze.
   Returns active sources only.

   @source_system : required, for example 'eia'
   @target_table  : one table, or NULL / empty for every table of the source

   cutoff_from is returned as text ('2026-12-18T00:00:00') so the pipeline
   can pass it straight to the notebook.                                    */
CREATE   PROCEDURE config.usp_get_bronze_config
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