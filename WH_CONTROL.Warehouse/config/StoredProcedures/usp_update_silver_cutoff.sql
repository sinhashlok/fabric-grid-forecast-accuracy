/* ---------- 3. Procedure: move Silver cutoff_from forward ----------
   Called once by the bronze-to-silver pipeline, ONLY after every table
   loaded successfully. Updates every row of the table(s), so the copies
   stay the same.

   @source_system : required, for example 'eia'
   @target_table  : one table, or NULL / empty for every table of the source
   @cutoff_from   : new value, for example '2026-12-18T10:15:00.123456'

   Rules
   - Only active, incremental tables move. 'full' tables never move.
   - cutoff_from never moves backwards.
   - If another pipeline updates config.tbl_silver at the same moment, the
     warehouse rejects one of them (error 24556 or 24706). This procedure
     then waits and tries again, up to 3 times.                             */
CREATE   PROCEDURE config.usp_update_silver_cutoff
    @source_system varchar(50),
    @target_table  varchar(100) = NULL,
    @cutoff_from   varchar(50)
AS
BEGIN
    SET NOCOUNT ON;

    SET @target_table = NULLIF(LTRIM(RTRIM(@target_table)), '');

    IF NULLIF(LTRIM(RTRIM(@source_system)), '') IS NULL
        THROW 50231, 'source_system is required.', 1;

    IF NULLIF(LTRIM(RTRIM(@cutoff_from)), '') IS NULL
        THROW 50232, 'cutoff_from is required.', 1;

    -- Keep up to 6 decimals of a second; drop a trailing 'Z'
    DECLARE @new_cutoff datetime2(6) =
        TRY_CAST(REPLACE(LEFT(LTRIM(@cutoff_from), 26), 'Z', '') AS datetime2(6));

    IF @new_cutoff IS NULL
        THROW 50233, 'cutoff_from is not a valid date. Expected a value like 2026-12-18T10:15:00.123456.', 1;

    IF NOT EXISTS (
        SELECT 1 FROM config.tbl_silver
        WHERE is_active = 1
          AND source_system = @source_system
          AND (@target_table IS NULL OR target_table = @target_table)
    )
        THROW 50234, 'No active Silver table found for this source_system and target_table. Check config.tbl_silver.', 1;

    DECLARE @attempt int = 1;

    WHILE @attempt <= 3
    BEGIN
        BEGIN TRY
            UPDATE config.tbl_silver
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