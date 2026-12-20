/* =====================================================================
   WH_CONTROL: who gets the pipeline emails
   One list for every email: failure, run summary and daily status.

   Run in: the WH_CONTROL warehouse, after script 01.
   Run this, and add at least one address (section 3), BEFORE changing the
   master pipelines. With an empty list they stop with error 50241.

   Why a table: to add a person, add one row. No pipeline changes.

   KEEP REAL ADDRESSES OUT OF THIS FILE. The GitHub repo is public. Type
   them in a query in Fabric, and don't move that query to "Shared
   queries", because that folder is synced to Git.

   Safe to re-run: existing addresses are never changed.
   ===================================================================== */


/* ---------- 1. Table: one row per person ---------- */
IF NOT EXISTS (SELECT 1 FROM sys.tables
               WHERE object_id = OBJECT_ID('config.tbl_email_recipient'))
    CREATE TABLE config.tbl_email_recipient (
        email_address varchar(320) NOT NULL,
        is_active     bit          NOT NULL    -- 0 = gets no emails
    );
GO


/* ---------- 2. Procedure: get the list for the pipeline ----------
   Called by "Lookup recipients" in both masters and in PL_DAILY_STATUS,
   with "First row only" TICKED.

   Returns one row, one column:
     recipient_list   'first@example.com;second@example.com'

   Outlook expects ; between addresses. An address entered twice is
   returned once.                                                         */
CREATE OR ALTER PROCEDURE config.usp_get_email_recipients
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


/* ---------- 3. Examples (copy to a new query, run one at a time) ----------

-- Add a person
INSERT INTO config.tbl_email_recipient (email_address, is_active)
SELECT 'name@example.com', 1
WHERE NOT EXISTS (SELECT 1 FROM config.tbl_email_recipient
                  WHERE email_address = 'name@example.com');

-- Check what the pipelines will receive
EXEC config.usp_get_email_recipients;

-- See everyone, including people switched off
SELECT email_address, is_active FROM config.tbl_email_recipient ORDER BY email_address;

-- Stop emails to one person, but keep the row
UPDATE config.tbl_email_recipient SET is_active = 0
WHERE email_address = 'name@example.com';
*/
