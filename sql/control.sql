-- The control tables. A batch ends with a line that says GO.
IF SCHEMA_ID('ctl') IS NULL EXEC('CREATE SCHEMA ctl');
GO
IF OBJECT_ID('ctl.sources') IS NULL
CREATE TABLE ctl.sources (
    source_name       varchar(100)  NOT NULL,  -- unique, and also the name of the staging folder
    source_type       varchar(20)   NOT NULL,  -- warehouse, files or http
    source_object     varchar(500)  NOT NULL,  -- schema.table, a file pattern or a URL
    load_type         varchar(20)   NOT NULL,  -- full or incremental
    key_columns       varchar(200)  NOT NULL,  -- comma separated
    watermark_column  varchar(100)  NULL,      -- only for an incremental warehouse table
    overlap_minutes   int           NOT NULL,  -- how far to read back before the last watermark
    target_table      varchar(100)  NOT NULL,
    on_new_column     varchar(10)   NOT NULL,  -- add or fail
    enabled           bit           NOT NULL
);
GO
-- Every load adds a row and no row is ever updated, so parallel loads cannot conflict with each other.
IF OBJECT_ID('ctl.run_log') IS NULL
CREATE TABLE ctl.run_log (
    run_id         varchar(50)    NOT NULL,
    source_name    varchar(100)   NOT NULL,
    step           varchar(10)    NOT NULL,  -- copy or apply
    status         varchar(20)    NOT NULL,  -- Succeeded or Failed
    rows_read      bigint         NULL,
    duplicates     bigint         NULL,
    rows_inserted  bigint         NULL,
    rows_updated   bigint         NULL,
    rows_deleted   bigint         NULL,
    new_columns    varchar(1000)  NULL,
    watermark_to   datetime2(6)   NULL,
    logged_at      datetime2(6)   NOT NULL,
    error          varchar(4000)  NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'ctl' AND TABLE_NAME = 'run_log' AND COLUMN_NAME = 'rows_deleted')
    ALTER TABLE ctl.run_log ADD rows_deleted bigint NULL;
GO
-- What the pipeline has to load now. The watermark is the highest one of all successful loads.
CREATE OR ALTER VIEW ctl.sources_to_load AS
WITH last_load AS (
    SELECT source_name, MAX(watermark_to) AS watermark
    FROM ctl.run_log
    WHERE status = 'Succeeded'
    GROUP BY source_name
), window_start AS (
    SELECT s.*, DATEADD(minute, -s.overlap_minutes, l.watermark) AS read_from
    FROM ctl.sources AS s
    LEFT JOIN last_load AS l ON l.source_name = s.source_name
    WHERE s.enabled = 1
)
SELECT source_name, source_type, source_object, load_type, key_columns, watermark_column, target_table, on_new_column,
       CASE WHEN source_type = 'warehouse' THEN
            CONCAT('SELECT * FROM ', source_object,
                   CASE WHEN load_type = 'incremental' AND read_from IS NOT NULL
                        THEN CONCAT(' WHERE ', watermark_column, ' > ''', CONVERT(varchar(30), read_from, 126), '''') END)
       END AS source_query,
       CASE WHEN load_type = 'incremental' AND read_from IS NOT NULL
            THEN CONCAT(CONVERT(varchar(19), read_from, 126), 'Z') ELSE '2000-01-01T00:00:00Z' END AS modified_after
FROM window_start;
