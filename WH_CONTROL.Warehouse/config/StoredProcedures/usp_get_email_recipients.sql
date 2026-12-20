/* ---------- 2. Procedure: get the list for the pipeline ----------
   Called by "Lookup recipients" in both masters and in PL_DAILY_STATUS,
   with "First row only" TICKED.

   Returns one row, one column:
     recipient_list   'first@example.com;second@example.com'

   Outlook expects ; between addresses. An address entered twice is
   returned once.                                                         */
CREATE   PROCEDURE config.usp_get_email_recipients
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @recipient_list varchar(max);

    SELECT @recipient_list = STRING_AGG(CAST(email_address AS varchar(max)), ';')
                             WITHIN GROUP (ORDER BY email_address)
    FROM (
        SELECT DISTINCT LOWER(LTRIM(RTRIM(email_address))) AS email_address
        FROM config.tbl_email_recipient
        WHERE is_active = 1
          AND LTRIM(RTRIM(email_address)) <> ''
    ) AS r;

    -- Without this, a pipeline would run with no way to report a failure
    IF @recipient_list IS NULL
        THROW 50241, 'No active email recipient. Add a row with is_active = 1 to config.tbl_email_recipient (see section 3 of sql/10_wh_config_email_recipients.sql).', 1;

    SELECT @recipient_list AS recipient_list;
END;

GO