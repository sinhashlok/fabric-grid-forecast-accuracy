/* ---------- 3. Procedure: get Silver tables for the pipeline ----------
   Same as in script 04, plus buffer_hours (checked and returned).

   Returns ONE row per active Silver table (DISTINCT over the table-level
   columns), ready for a ForEach. Column details are not returned; the
   notebook reads them from config.tbl_silver.

   @source_system : required, for example 'eia'
   @target_table  : optional. NULL or '' = every active table of the source

   Use it from a Lookup activity (Stored procedure), with
   "First row only" UNTICKED, then ForEach over @activity('...').output.value

   If two rows of one table disagree (for example one row says 'full' and
   another 'incremental'), DISTINCT would return that table twice and the
   notebook would run twice at once. So that case stops with error 50224. */
CREATE   PROCEDURE config.usp_get_silver_config
    @source_system varchar(50),
    @target_table  varchar(100) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    SET @target_table = NULLIF(LTRIM(RTRIM(@target_table)), '');

    IF NULLIF(LTRIM(RTRIM(@source_system)), '') IS NULL
        THROW 50221, 'source_system is required.', 1;

    IF NOT EXISTS (
        SELECT 1 FROM config.tbl_silver
        WHERE is_active = 1
          AND source_system = @source_system
          AND (@target_table IS NULL OR target_table = @target_table)
    )
        THROW 50222, 'No active Silver table found for this source_system and target_table. Check config.tbl_silver.', 1;

    -- Every table needs at least one primary key column, or MERGE can't match rows
    IF EXISTS (
        SELECT 1 FROM config.tbl_silver
        WHERE is_active = 1
          AND source_system = @source_system
          AND (@target_table IS NULL OR target_table = @target_table)
        GROUP BY target_lakehouse, target_schema, target_table
        HAVING SUM(CAST(is_primary_key AS int)) = 0
    )
        THROW 50223, 'An active Silver table has no primary key column. Set is_primary_key = 1 on its key columns in config.tbl_silver.', 1;

    -- Every table needs exactly one incremental column, or the notebook can't filter
    IF EXISTS (
        SELECT 1 FROM config.tbl_silver
        WHERE is_active = 1
          AND source_system = @source_system
          AND (@target_table IS NULL OR target_table = @target_table)
        GROUP BY target_lakehouse, target_schema, target_table
        HAVING SUM(CAST(is_incremental AS int)) <> 1
    )
        THROW 50225, 'An active Silver table does not have exactly one is_incremental = 1 column. Check config.tbl_silver.', 1;

    -- A missing buffer would reach the notebook as an empty value
    IF EXISTS (
        SELECT 1 FROM config.tbl_silver
        WHERE is_active = 1
          AND source_system = @source_system
          AND (@target_table IS NULL OR target_table = @target_table)
          AND (buffer_hours IS NULL OR buffer_hours < 0)
    )
        THROW 50226, 'buffer_hours is empty or negative for an active Silver table. Set it (for example 3) on every row of the table in config.tbl_silver.', 1;

    -- Table-level values must be the same on every row of one table
    IF EXISTS (
        SELECT 1
        FROM (
            SELECT DISTINCT
                source_lakehouse, source_schema, source_table,
                target_lakehouse, target_schema, target_table,
                load_type, cutoff_from, buffer_hours, is_active
            FROM config.tbl_silver
            WHERE source_system = @source_system
              AND (@target_table IS NULL OR target_table = @target_table)
        ) AS d
        GROUP BY target_lakehouse, target_schema, target_table
        HAVING COUNT(*) > 1
    )
        THROW 50224, 'Rows of one Silver table have different source, load_type, cutoff_from, buffer_hours or is_active values. They must be the same on every row of the table. Check config.tbl_silver.', 1;

    SELECT DISTINCT
        source_system,
        source_lakehouse,
        source_schema,
        source_table,
        target_lakehouse,
        target_schema,
        target_table,
        load_type,
        CONVERT(varchar(26), cutoff_from, 126) AS cutoff_from,   -- keeps microseconds
        buffer_hours
    FROM config.tbl_silver
    WHERE is_active = 1
      AND source_system = @source_system
      AND (@target_table IS NULL OR target_table = @target_table)
    ORDER BY target_table;
END;

GO