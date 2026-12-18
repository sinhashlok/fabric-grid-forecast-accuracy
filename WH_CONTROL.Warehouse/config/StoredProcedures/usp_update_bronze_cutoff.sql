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
CREATE   PROCEDURE config.usp_update_bronze_cutoff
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