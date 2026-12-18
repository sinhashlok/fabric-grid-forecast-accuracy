CREATE TABLE [config].[tbl_bronze] (
    [config_id]           INT            NOT NULL,
    [source_system]       VARCHAR (50)   NOT NULL,
    [source_api]          VARCHAR (200)  NOT NULL,
    [source_columns]      VARCHAR (4000) NULL,
    [primary_key_columns] VARCHAR (500)  NOT NULL,
    [target_lakehouse]    VARCHAR (100)  NOT NULL,
    [target_schema]       VARCHAR (100)  NOT NULL,
    [target_table]        VARCHAR (100)  NOT NULL,
    [load_type]           VARCHAR (20)   NOT NULL,
    [cutoff_from]         DATETIME2 (6)  NOT NULL,
    [buffer_hours]        INT            NOT NULL,
    [is_active]           BIT            NOT NULL
);


GO