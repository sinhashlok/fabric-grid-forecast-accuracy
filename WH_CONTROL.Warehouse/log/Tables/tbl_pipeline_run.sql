CREATE TABLE [log].[tbl_pipeline_run] (
    [event_id]      VARCHAR (36)   NOT NULL,
    [master_run_id] VARCHAR (100)  NOT NULL,
    [pipeline_name] VARCHAR (200)  NOT NULL,
    [layer]         VARCHAR (50)   NULL,
    [status]        VARCHAR (20)   NOT NULL,
    [event_time]    DATETIME2 (6)  NOT NULL,
    [trigger_type]  VARCHAR (100)  NULL,
    [error_message] VARCHAR (4000) NULL,
    [details]       VARCHAR (4000) NULL,
    [source_system] VARCHAR (50)   NULL,
    [target_table]  VARCHAR (200)  NULL,
    [row_count]     BIGINT         NULL
);


GO