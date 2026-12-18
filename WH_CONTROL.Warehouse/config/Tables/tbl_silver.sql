CREATE TABLE [config].[tbl_silver] (
    [config_id]          INT           NOT NULL,
    [source_system]      VARCHAR (50)  NOT NULL,
    [source_lakehouse]   VARCHAR (100) NOT NULL,
    [source_schema]      VARCHAR (100) NOT NULL,
    [source_table]       VARCHAR (100) NOT NULL,
    [target_lakehouse]   VARCHAR (100) NOT NULL,
    [target_schema]      VARCHAR (100) NOT NULL,
    [target_table]       VARCHAR (100) NOT NULL,
    [source_column_name] VARCHAR (200) NOT NULL,
    [target_column_name] VARCHAR (200) NOT NULL,
    [target_datatype]    VARCHAR (50)  NOT NULL,
    [is_primary_key]     BIT           NOT NULL,
    [is_incremental]     BIT           NOT NULL,
    [load_type]          VARCHAR (20)  NOT NULL,
    [cutoff_from]        DATETIME2 (6) NOT NULL,
    [is_active]          BIT           NOT NULL,
    [buffer_hours]       INT           NULL
);


GO